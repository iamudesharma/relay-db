# RelayDB correctness contracts

The [regression and invariant audit](REGRESSION_INVARIANTS.md) maps these contracts to historical failures, tests and proofs.

## Storage and routing

The runtime is Rust and the initial physical engine is SQLite, bundled as C
through rusqlite. Public data and error types use RelayDB vocabulary. The
engine capability gate covers WAL fixes, JSONB, FTS5, the authorizer and online
backup. JSONB is for flexible data. Dedicated columns cover hot session and
conversation identifiers, versions and timestamps. Add relevant indexes using
measured query patterns.

Tenant IDs identify ownership. User IDs identify actors. Logical partition IDs
identify a tenant-scoped placement and atomicity boundary. Physical shard IDs
identify files and workers. A tenant may have multiple partitions. A partition
has one persisted home at a time. Trusted owner APIs provision routes. Legacy
tenants retain their existing shard as the default partition. Keep a
conversation's documents, sessions, messages and memory in its chosen
partition. Store shared tenant configuration in the default partition. Tenant
wide reads use explicit partition selection and independent reads. A transaction receives a single authorized partition
capability and cannot atomically cross partitions, even within one shard.

## Transactions, durability and authorization

Commit data, idempotency result and future outbox records together. A key
belongs to a tenant/partition and one canonical ordered request. Exact
retries return the stored success. Reject reuse with different input.
Rollbacks consume no key. Define storage retention before expiry is offered.
Record revisions must prevent stale compare-and-swap after delete and recreate.
Client cancellation does not determine the outcome of a running commit.

Strict uses WAL/FULL and depends on successful storage synchronization.
Balanced is opt-in WAL/NORMAL and may lose acknowledged writes on power loss
or system crash without a fixed time bound. Unsafe is an explicit disk-backed
test mode with sync disabled and corruption risk. Ephemeral operates in RAM.
An individual online SQLite backup is consistent for its source database.
Coordinated RelayDB backups quiesce application admission and drain all stores before copying. Keep the data
directory under one owner's lock. Verify backups and restores before cutover.
[SQLite synchronous settings](https://sqlite.org/pragma.html#pragma_synchronous) and [SQLite backup API](https://sqlite.org/backup.html).

Ordinary clients receive typed, partition-scoped operations with bound
parameters. Only the local or explicitly authorized administrator may use
controlled raw SQL and physical shard access. The SQLite authorizer is
defense in depth. Use trusted identity for reads, writes, subscriptions, vectors,
resume tokens and backups. Future remote credentials require expiration,
revocation, session/identity binding and replay protection.

## Scheduling and shard lifecycle

One writer owns each shard. Reserve capacity for real-time work, cap total
queued bytes and apply admission per tenant. At selection boundaries, voice
has priority. A continuously queued bulk request sees at most four further
real-time selections before a bulk selection, subject to voice priority and
the worker completing its groups. This bound counts requests within a group.
Already selected work finishes before a new selection. Split bulk batches
when the caller permits partial commits. Work budgets distinguish queued expiration from
in-flight commit outcome. Interruption signals and ephemeral events run outside
durable queues. Reject durable work before reaching a configured disk threshold
and treat unexpected storage errors as transaction failures.

Per-lane queue wait histograms count time from enqueue to selection for
voice, realtime and bulk work. They include selections that later expire
or fail. The histograms and aggregate survive a worker rollover. Selection
budgets constrain request counts at boundaries. Elapsed queue wait also
includes service time for the active group and FIFO predecessors.

The lifecycle states are Unloaded, Loading, Active, Draining, Closing and
Failed. Admission and lease acquisition are one state transition. Idle
unloading starts only with no protected activity. Administrative drain rejects
new leases immediately and lets admitted operations finish. Close storage only
after workers and leases are done. A drain timeout reports failure without
closing live resources. During migration, verify the destination before
cutover and invalidate or explicitly translate old generation cursors.

## Durable streams and ephemeral frames

Durable cursors include shard ID, shard generation and sequence. The outbox
establishes committed order per physical shard, with gaps visible to filtered
subscribers. Delivery is at least once. Deduplicate by event ID. Reconnect
via the authoritative outbox, including after a commit-before-notification
crash or a ring miss. Use a high-water mark and catch-up reads at the historical
to live transition. Expired and unusable cursors return RESYNC_REQUIRED.
Disconnect slow durable subscribers at bounded capacity and let them resume.
Ephemeral state is RAM-only. Coalesce replaceable snapshots only. Incremental
deltas need reconstruction or an explicit reset/recovery protocol.

## Voice sessions

The actor serializes critical transitions. A fence identifies the session,
generation and turn epoch. The durable mutation validates the fence at the
commit boundary under coordination with epoch advancement. Interruption is
idempotent and triggers cancellation immediately through the ephemeral path.
Reject stale audio, transcript and token frames on both sides. On restart or
recreation issue a new generation so old frames cannot commit. Playback
truncation requires provider alignment plus playback acknowledgements. Audit
policy may keep generated content apart from the user-heard representation.
Context responses support version checks and a tokenizer-aware or explicitly
approximate budget. Callers supply retrieval embeddings. Model calls remain
outside database transactions. Persist tool-call identity before coordinating
external side effects and use provider idempotency where supported.
