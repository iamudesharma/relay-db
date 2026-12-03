# Transactions

A partition batch runs in one immediate SQLite transaction on its assigned
shard. Conflicting inserts, missing update/delete targets and failed
compare-and-swap each abort the entire batch. Reads observe committed data.
An acknowledged success follows commit.

The writer may place several independently submitted batches in one SQLite
transaction so that a single WAL sync serves all of them. Each batch keeps its
own atomicity: if one fails, the shared transaction is rolled back and every
batch is replayed separately. A batch is acknowledged only after the group
commit succeeds, so no caller observes another caller's uncommitted writes.

Get a record revision through the versioned API. A compare-and-swap matches
the revision in the same statement that updates the record. Revisions advance
within the partition across updates, deletes and re-creation. Callers must
treat revisions as opaque and compare for equality.

An optional idempotency key stores the SHA-256 fingerprint of the canonical
ordered batch and its success receipt in the mutation transaction. JSON object
member order is ignored. A matching retry returns the persisted receipt, even
after restart. Reuse with different input returns an explicit error. Failed
transactions leave no key behind. Expiration and retention are tracked
separately.

Authenticated HTTP and WebSocket commands and scoped agent tool calls share
an absolute deadline with shard workers. A queued write whose deadline has
expired is skipped and leaves no receipt or event. `DEADLINE_EXCEEDED` means
the server stopped waiting before executing the write. `WRITE_OUTCOME_UNKNOWN`
means a write entered execution and may commit. Both use HTTP 504. Repeat an
idempotent request with its original key and payload to resolve the outcome.
An embedded caller can opt into the same behavior with `with_request_deadline`.
Dropping a plain embedded write future can leave its queued write running. A
client-side timeout or transport disconnect can also hide a committed result.

The Phase 15.1 loopback fixture left a two-document commit response unread,
verified the commit independently, then killed and reopened the database
process. Both backends returned the stored result for the original mutation
identity, rejected a changed payload under that identity, and preserved exactly
two documents and two events. [SQLite evidence](benchmarks/phase15-1-stabilization/verification/lost-ack-sqlite-loopback.log) · [Native evidence](benchmarks/phase15-1-stabilization/verification/lost-ack-native-loopback.log)

The global writer budgets charge the larger of serialized or retained request
size, with a 16 MiB regular quota, an 8 MiB bulk subset and a separate 4 MiB
voice quota. The permits cover queued payloads and writes already executing.
Use operator status for snapshots of all three quotas, byte-budget refusals
and writes skipped before execution. The quotas measure estimated writer
payload size. Storage caches, transient decoding and reads have separate limits.

SQLite's default strict profile uses WAL and `synchronous=FULL` to request
a WAL sync before acknowledging each durable commit. An explicit balanced
profile uses WAL and `synchronous=NORMAL` for shard writes. A system crash or
power loss can discard recent balanced acknowledgements. Catalog, backup
and maintenance SQLite connections use FULL. Synchronization still depends
on the filesystem and device. Native storage uses its own durability contract.
The existing TTL store provides a separate RAM-only contract.
