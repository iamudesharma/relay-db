# Experimental application runtime development

The experimental runtime now uses existing partition transactions for bounded built-in jobs and combines structured document queries with durable event replay for reactive subscriptions. SQLite WAL/FULL remains the production default. Native remains experimental and retains its SQLite-free build and data layout.

## Durable jobs

The first lifecycle is implemented behind the `durable-jobs` build feature on SQLite and Native. The authenticated Rust API and local CLI support idempotent enqueue, inspect, list, claim, renew, complete, fail, cancel, retry and explicit one-job worker execution. The job queue uses the existing partition transaction layer and bulk admission. Capabilities, lease rules, supported handlers and recovery checks are recorded in the [durable job contract](DURABLE_JOBS.md).

Iteration 9 adds opt-in, versioned task checkpoints over the same transaction
layer. Application state and bounded tool references survive reopen and backup
restore. Credential rotation preserves registered ownership, while handoff
requires consent from the receiving agent and its own write grant. [Checkpoint
and handoff contract](AGENT_TASK_CHECKPOINTS.md)

Iteration 3 adds atomic enqueue, claim, renewal and completion batches of up to eight jobs in the same authenticated partition and project. Built-in handler effects retain their separate at-least-once contract. [Batch tests and workload](benchmarks/phase16-iteration3-jobs/README.md)

Iteration 4 adds versioned dependency workflows that reuse the same job records, leases and atomic transactions. The caller explicitly advances each plan after completions and after restart. The optional document mutation shares workflow creation's transaction boundary. The reactive predicate target tracks bounded membership at a signed checkpoint and uses collection invalidation when an exact replay cannot be reconstructed. Background workflow polling, workflow status replay and terminal history retention remain open. [Workflow contract](DURABLE_WORKFLOWS.md) · [Reactive contract](REACTIVE_SUBSCRIPTIONS.md)

The next implementation milestone is a bounded, opt-in polling runner driven by explicitly configured projects. The existing single-job runner provides the worker transition and retry boundary. Verify concurrent application maintenance, long-lived queue capacity and audit retention before enabling automatic execution.

### Storage and execution scope

Begin with one explicitly configured tenant and partition and one built-in, deterministic maintenance handler. Keep job state in reserved internal document collections and use the existing Rust runtime and write worker. Apply authorization against the job's declared public collection and authenticated identity before touching its internal records. Validate every bounded payload with the same rules as the underlying operation. A worker can call a fixed set of Rust operations registered by the application at startup. Credentials, executable text, shell commands and arbitrary external callbacks are outside the experiment.

Reuse the maintenance loop's shutdown and bounded polling pattern. Give the experiment a bounded number of claims, attempts, concurrent tasks and due rows per tick. Enqueue through the existing bulk writer admission and request deadlines. Record claim-to-start delay, run time, lease age, actual in-flight work, retry and refusal reasons. Keep sleep and handler execution outside any shard transaction. [Maintenance loop](../crates/relay-server/src/agent/retention.rs) · [Transaction and timeout contract](TRANSACTIONS.md)

### State and mutation protocol

The authoritative record contains a stable job ID, versioned handler and input, tenant, partition, authorized collection, owner identity, scheduled time, attempt count, configured attempt limit and terminal status. A running record also carries a lease epoch, holder and expiration timestamp. Use scheduled-time-and-ID ordered internal records for due jobs and lease recovery. Write the job and its ordered pointers in one shard-local transaction, with a revision precondition on the authoritative job. Status and pointers must agree after every acknowledged transition.

| Transition | Durable rule |
| --- | --- |
| Schedule | Insert one job and one due pointer with a caller-supplied stable idempotency key. A retry with the same request returns the persisted result. Changed input under the same key conflicts. |
| Claim | Seek a bounded due range, check state and schedule, and conditionally move one job to running. Remove the due pointer, add a lease pointer and advance its lease epoch in the same batch. Competing workers observing the same revision cannot both claim it. |
| Renew | Replace the lease pointer and record expiry under the current revision and epoch. Bound lease length and renewal frequency. A failed renewal ends the worker's authority to publish completion. |
| Succeed or fail | Compare the current revision and lease epoch. Commit the terminal state, remove the lease pointer and apply supported shard-local effects in the same batch. Either all commit or all roll back. |
| Retry | On a retryable failure or recovered lease, conditionally move the same job back to scheduled with bounded backoff. A fresh claim advances the epoch. At the attempt limit, persist a terminal failure and its structured reason. |
| Cancel | Cancel a queued job and remove its due pointer atomically. Record cancellation for in-flight work, invalidate its previous revision and let cooperative cancellation or lease recovery close it. A terminal job returns its durable outcome. |

Use existing opaque revisions and stable operation IDs for transition receipts. An in-flight timeout or lost acknowledgement initiates the existing idempotent retry of the identical request. A reissued claim uses a new lease epoch. Only the currently fenced worker may publish. Expiration allows another worker to reclaim a job. A clock jump can change recovery timing, and the shard transaction's revision test decides which claimant wins. Use deterministic time injection in tests and monotonic deadlines within the live process. [Existing idempotency and acknowledgement semantics](TRANSACTIONS.md) · [Scheduled maintenance and resumable progress](memory/CONSOLIDATION.md)

### Recovery and guarantees

Execution is **at least once**. A process can fail after starting a handler and before recording completion. Limit effects to deterministic operations that either commit with the job transition or accept a stable idempotency identity. Commit the job side effect under its epoch and continue to validate credential, tenant and collection authority at the operation boundary. Lease reclamation is bounded and restartable. Terminal records follow explicit audit and retention policies. Purge removes live tenant job state, and ordinary backup and restore preserve their existing recovery contracts. The first prototype has one partition transaction boundary and makes no guarantee about effects outside that boundary.

Test on SQLite and Native with simultaneous claims, stale completion after another worker claims, running and queued cancellation, retries after lost responses, failures immediately before and after commit, process restart with an expired lease, bounded retry and terminal failure, tenant purge, and a prohibited credential. Verify that jobs produce durable records and receipts exactly where the defined transaction committed. Repeat with maintenance and foreground work concurrent before enabling collection-wide scheduling. [Existing interrupted write fixture](benchmarks/phase15-1-stabilization/verification/lost-ack-sqlite-loopback.log) · [Admission and maintenance qualification](PRODUCTION_READINESS.md)

## Experimental task inbox

The opt-in agent inbox reuses the job and task-checkpoint transaction boundary.
Registered task participants can send bounded durable messages, poll ordered
results, acknowledge delivery and cancel pending messages. Tenant writers
can reclaim expired entries in bounded sweeps. Server and CLI capability
discovery reflect whether the feature is built. [Inbox contract and retention
dependencies](AGENT_INBOX.md) · [SQLite and Native verification](benchmarks/phase16-iteration10-inbox/README.md)

## Reactive structured-query subscriptions

The `reactive-subscriptions` feature implements the initial WebSocket milestone on both backends. Each connection may hold one authorized watch with at most one unacknowledged replay page. Initial results and cursor share a storage snapshot. A checkpoint binds the subscription to its credential, query and stream. Structured watches deliver collection invalidations and the client can requery for authoritative predicate membership. [Current wire and recovery contract](REACTIVE_SUBSCRIPTIONS.md) · [Benchmarks and fault cases](benchmarks/phase16-iteration3-reactive/README.md)

### First milestone

Register one bounded structured document query over one authorized partition and collection. Reuse the existing validated typed predicates, row and byte limits, heavy-read permits, result completeness and cancellation. Canonicalize the query, including its field predicates, bounds, result limit and shape. Bind the registration and reconnect state to its fingerprint, credential identity, authorized collection and stream generation. The first milestone may use a single bounded page of record results. Return the existing incomplete indicator if that page requires further scanning. [Structured query contract](STRUCTURED_QUERIES.md)

Pair the initial page with an event cursor observed in the same backend read snapshot. A separate call to read the head after the page can skip a concurrent write. The first implementation should expose a shard-reader operation that returns the structured page and cursor together. Start replay after that cursor and use the existing wake notifications only to prompt a durable read. Filter by authorized collection and explicit record ID when possible. Each ordered notification includes the applicable event cursor and signals that the query may have changed. Current replay events include identifiers and operations. Exact predicate membership changes require a separate before-and-after strategy, so a coarse collection invalidation is an explicit first milestone. Requery through the same bounded typed path after receiving an invalidation. [Durable event model](../crates/relay-core/src/events.rs) · [Authenticated replay and wake-up API](../crates/relay-core/src/database.rs)

### Backpressure and resumable delivery

Keep a bounded number of subscriptions per connection, finite replay pages, finite send buffers and finite per-tick work. When the client cannot keep up, stop issuing queries and advance durable acknowledgement only as far as the client confirms delivery. A reconnect reuses the authenticated checkpoint and query fingerprint. It may receive repeat notifications, which clients can deduplicate by generation and cursor. If the event floor overtakes a cursor or migration or restore changes the generation, return `RESYNC_REQUIRED` and require a fresh authorized snapshot. Start over after a query change. Check revocation, expiry, collection grants and the subscription's deadline during replay and before sending data. No other tenant's events, event bodies or credentials belong in diagnostics.

Verify concurrent writes on both sides of the snapshot boundary, replay beyond the in-memory ring, cursor retention, token misuse, slow consumers, tenant isolation, revocation during replay, delivery followed by an acknowledgement timeout, and migration and restore generation changes. Use deterministic pauses around snapshot acquisition and send. Count completed notifications, backpressure exits, duplicate delivery and resync outcomes separately. [Existing WebSocket replay and checkpoint handling](../crates/relay-server/src/lib.rs) · [Authorization](SECURITY.md)
